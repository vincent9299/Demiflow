"""Real Local Worker activity uses the original quota commands and reply channel.

The fixture adds a passive policy reference and acts as the trusted sender at
the runtime port. It opens no HTTP connection and invokes no authority directly.
"""
from dataclasses import replace
import json
import os
from pathlib import Path
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver import dataflow as driver
from demiflow.execution.contracts.dataflow_codec import _thaw_json, compute_graph_digest, worker_rpc_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity as operation_identity
from demiflow.execution.contracts.request_quota_keys import RequestQuotaKeys
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RateLimit, RequestIdentity, RequestPolicyDeclaration, RequestResourceDeclaration,
    RequestShareRequest, RequestShareReturn, ShareWait, encode_worker_request_share,
    worker_request_sender_id,
)
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.runtime import WorkerJournalClient


def _worker_births(monkeypatch):
    births = {}
    handle = driver.DataflowExecution._handle_event
    def observe(execution, event):
        result = handle(execution,event)
        if event.kind == 'work_started':
            births[(event.allocation_id,event.boot_id)] = dict(event.payload)
        return result
    monkeypatch.setattr(driver.DataflowExecution,'_handle_event',observe)
    return births


def _with_one_policy(compiled):
    nodes = tuple(replace(node, kernel=replace(node.kernel,
        configuration={**_thaw_json(node.kernel.configuration), 'request_policy_ref': 'http-policy'}))
        if node.kind == 'transform' else node for node in compiled.graph.nodes)
    graph = replace(compiled.graph, nodes=nodes)
    return replace(compiled, graph=replace(graph, dag_id=compute_graph_digest(graph)))


def _configuration():
    return ExecutionConfig(workers=5, partitions=2, batch_rows=1, worker_mode='thread',
        request_policies={'http-policy': RequestPolicyDeclaration(), 'other-policy': RequestPolicyDeclaration()},
        request_resources={'service': RequestResourceDeclaration('target', 'service',
            limit=QuotaLimit(2, RateLimit(1, .06)), origins=('http://example.test:8080',))})


@pytest.fixture
def controls(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    before = driver.lower_action

    def named_policy(request, *, bounds, inputs=None):
        return _with_one_policy(before(request, bounds=bounds, inputs=inputs))

    monkeypatch.setattr(driver, 'lower_action', named_policy)
    return _configuration()


def _scope_request(client, scope, identity, sequence):
    sender, epoch = client.request_share_sender()
    limits = scope.matching(identity)
    return RequestShareRequest(sender, epoch, str(sequence), identity, 1,
                               {key: limit.rate.starts for key, limit in limits.items() if limit.rate is not None})


def _return(client, grant, seq, *, concurrency=0, rate=False):
    return client.return_quota_shares(RequestShareReturn(grant.sender_id, grant.quota_epoch, str(seq),
                                                        grant.grant_id, concurrency, rate))


def test_original_worker_control_returns_a_grant_while_the_physical_worker_is_idle(tmp_path, monkeypatch, controls):
    from concurrent.futures import ThreadPoolExecutor

    controls = replace(controls, workers=1, partitions=1, request_resources={
        'service': replace(controls.request_resources['service'], limit=QuotaLimit(1))})
    push = WorkerGraphRunner._push_node
    accept_released = driver.DataflowExecution._accept_work_released
    held = {}
    returned = []
    identity = RequestIdentity('http-policy', None, None, 'service', None)

    with RunContext.start(tmp_path / 'run', execution=controls, limits={
            'timeout_s': 25, 'cancel_grace_s': 3, 'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        keys = RequestQuotaKeys(run.ref.run_id, controls.request_bindings)

        def exercise(runner, occurrence, input_port, record):
            client = runner.services.journal
            if client._request_policy_refs and occurrence in client._request_policy_refs and not held:
                client.bind_request_share_receiver(lambda _: None)
                grant, = client.request_quota_shares(occurrence, _scope_request(client, keys, identity, 1))
                held[client.active_work_id] = (client, grant)
            return push(runner, occurrence, input_port, record)

        def deliver_late_return(execution, event):
            accept_released(execution, event)
            if event.work_id not in held or returned:
                return
            old, grant = held[event.work_id]
            endpoint = execution._endpoints[event.allocation_id]
            authority = execution._services.journal_service
            assert endpoint.logical_worker_identity == ((event.allocation_id, event.boot_id), None)
            assert old._work_closed and authority._worker_binding(event.allocation_id)['work_id'] is None
            with ThreadPoolExecutor(max_workers=1) as sender:
                result = sender.submit(_return, old, grant, 2, concurrency=1)
                deadline = time.monotonic() + 5
                while not result.done() and time.monotonic() < deadline:
                    for out in endpoint.poll(max_events=4, deadline_ms=100):
                        if out.kind != 'request_share_return':
                            execution._polled_events.append(out)
                            continue
                        assert (out.work_id, out.assignment_epoch) == (event.work_id, event.assignment_epoch)
                        execution._validate_event(out)
                        assert authority.submit(out)
                    for reply in authority.poll_worker_replies(max_replies=4,
                            allocation_id=event.allocation_id, boot_id=event.boot_id):
                        endpoint.deliver_reply(reply.reply)
                        authority.acknowledge_reply(reply)
                    time.sleep(.001)
                result.result(timeout=1)
            returned.append(grant.grant_id)

        monkeypatch.setattr(WorkerGraphRunner, '_push_node', exercise)
        monkeypatch.setattr(driver.DataflowExecution, '_accept_work_released', deliver_late_return)
        rows = data.range(8).map(lambda row: row).take_all(max_rows=8, max_bytes=64 << 10)
        assert sorted(row['id'] for row in rows) == list(range(8))
        assert len(returned) == 1


def test_two_actual_local_workers_share_rate_and_report_authentic_reclaim(tmp_path, monkeypatch, controls):
    births = _worker_births(monkeypatch)
    original_push = WorkerGraphRunner._push_node
    admitted = threading.Event()
    denied = threading.Event()
    released_rate = threading.Event()
    second_admitted = threading.Event()
    lock = threading.Lock()
    observations = {}
    identity = RequestIdentity('http-policy', None, None, 'service', None)
    with RunContext.start(tmp_path / 'run', execution=controls, limits={
            'timeout_s': 25, 'cancel_grace_s': 3, 'max_row_bytes': 8192, 'max_batch_bytes': 65536,
    }) as run:
        quota_keys = RequestQuotaKeys(run.ref.run_id, controls.request_bindings)

        def exercise(self, occurrence, input_port, record):
            client = self.services.journal
            if (client._request_policy_refs and occurrence in client._request_policy_refs
                    and not getattr(self, '_observed_quota_control', False)):
                self._observed_quota_control = True
                sender, _ = client.request_share_sender()
                recv = threading.Event()
                notices = []

                def observe(message):
                    notices.append(message)
                    recv.set()

                client.bind_request_share_receiver(observe)
                with lock:
                    primary = not observations
                    observations[sender] = {'primary': primary}
                row = observations[sender]
                if primary:
                    (grant,) = client.request_quota_shares(occurrence, _scope_request(client, quota_keys, identity, 1))
                    row['grant'] = grant
                    admitted.set()
                    assert denied.wait(5) and recv.wait(5)
                    assert notices[0].grant_id == grant.grant_id and notices[0].dimensions == ('rate',)
                    _return(client, grant, 2, rate=True)
                    row['notice'] = notices[0]
                    released_rate.set()
                    # Its concurrent slot retains the original response until
                    # B gets a new rate budget. Only rate was returned before.
                    assert second_admitted.wait(5)
                    _return(client, grant, 3, concurrency=1)
                else:
                    assert admitted.wait(5)
                    miss = client.request_quota_shares(occurrence, _scope_request(client, quota_keys, identity, 1))
                    assert isinstance(miss, ShareWait)
                    row['wait'] = miss
                    denied.set()
                    assert released_rate.wait(5)
                    retry = 2
                    deadline = time.monotonic() + 5
                    acquired = miss
                    while isinstance(acquired, ShareWait) and time.monotonic() < deadline:
                        acquired = client.request_quota_shares(
                            occurrence, _scope_request(client, quota_keys, identity, retry))
                        retry += 1
                        if isinstance(acquired, ShareWait):
                            assert acquired.reason == 'cooldown'
                            # A timed wait is a control response, not a spin
                            # through the Driver's grant table.
                            assert acquired.retry_after_ms is not None
                            time.sleep(acquired.retry_after_ms / 1000)
                    (grant,) = acquired
                    row['grant'] = grant
                    second_admitted.set()
                    _return(client, grant, retry, rate=True)
                    # Leave the concurrent share to the actual Worker-exit
                    # proof rather than admitting a caller assertion.
            return original_push(self, occurrence, input_port, record)

        monkeypatch.setattr(WorkerGraphRunner, '_push_node', exercise)
        dataset = data.range(20).select_columns(('id',))
        rows = dataset.take_all(max_rows=20, max_bytes=256 << 10)
        assert sorted(row['id'] for row in rows) == list(range(20))
        assert len(observations) == 2
        assert len({entry['grant'].holder for entry in observations.values()}) == 2
        # The original two-worker handshake above proves overlapping activity;
        # authenticate both real holders without enabling optional diagnostics.
        assert all(entry['grant'].holder in births for entry in observations.values())
        assert second_admitted.is_set() and admitted.is_set()
        # Final original cleanup closes both registered holders.
        assert not run.request_shares._senders


def test_two_local_workers_wake_a_capacity_waiter_only_after_shared_slot_returns(tmp_path, monkeypatch, controls):
    original_push = WorkerGraphRunner._push_node
    resource = replace(controls.request_resources['service'], limit=QuotaLimit(1))
    controls = replace(controls, request_resources={'service': resource})
    acquired, waiting, asked_to_stop, awakened = (threading.Event() for _ in range(4))
    lock = threading.Lock()
    participants, wakeups, work_rpcs = [], [], set()
    billable_operation = operation_identity(['one-original-budget-reservation'])
    identity = RequestIdentity('http-policy', None, None, 'service', None)
    with RunContext.start(tmp_path / 'run', execution=controls, limits={
            'timeout_s': 25, 'cancel_grace_s': 3, 'max_row_bytes': 8192, 'max_batch_bytes': 65536,
            'max_requests': 1,
    }) as run:
        quota_keys = RequestQuotaKeys(run.ref.run_id, controls.request_bindings)
        dispatch = DriverJournalService._dispatch_worker_request_share

        def verify_work_rpc(service, event, payload):
            expected = worker_rpc_id(run_id=event.run_id, action_id=service._action.action_id,
                attempt=event.attempt, fence=event.fence, allocation_id=event.allocation_id, boot_id=event.boot_id,
                work_id=event.work_id, assignment_epoch=event.assignment_epoch, kind=event.kind, payload=payload)
            assert event.schema == 'demiflow.dataflow_event.v4' and event.operation_id == expected
            assert payload['command']['operation_id'] in ('1', '2', '3')
            with lock:
                work_rpcs.add((event.work_id, event.assignment_epoch))
            return dispatch(service, event, payload)

        monkeypatch.setattr(DriverJournalService, '_dispatch_worker_request_share', verify_work_rpc)

        def on_wakeup(operation_id):
            wakeups.append(operation_id)
            awakened.set()

        def exercise(self, occurrence, input_port, record):
            client = self.services.journal
            if (client._request_policy_refs and occurrence in client._request_policy_refs
                    and not getattr(self, '_observed_quota_control', False)):
                self._observed_quota_control = True
                sender, _ = client.request_share_sender()
                client.reserve(billable_operation, {'requests': 1})
                client.bind_request_share_receiver(lambda notice: asked_to_stop.set())
                client.bind_request_share_wakeup(on_wakeup)
                with lock:
                    primary = not participants
                    participants.append(sender)
                command = _scope_request(client, quota_keys, identity, 1)
                if primary:
                    grant, = client.request_quota_shares(occurrence, command)
                    acquired.set()
                    assert waiting.wait(5) and asked_to_stop.wait(5)
                    # Receiving the stop request leaves the original slot in use.
                    assert not awakened.is_set()
                    _return(client, grant, 2, concurrency=1)
                else:
                    assert acquired.wait(5)
                    assert client.request_quota_shares(occurrence, command) == ShareWait('capacity')
                    waiting.set()
                    # Pure concurrency has no retry timer. The exact return
                    # above must produce the original awaited control signal.
                    assert awakened.wait(5)
                    assert wakeups == [command.operation_id]
                    grant, = client.request_quota_shares(occurrence, _scope_request(client, quota_keys, identity, 2))
                    _return(client, grant, 3, concurrency=1)
            return original_push(self, occurrence, input_port, record)

        monkeypatch.setattr(WorkerGraphRunner, '_push_node', exercise)
        dataset = data.range(20).select_columns(('id',))
        assert sorted(row['id'] for row in dataset.take_all(max_rows=20, max_bytes=256 << 10)) == list(range(20))
        assert len(set(participants)) == 2
        assert len(work_rpcs) == 2
        assert wakeups == ['1']
        assert not run.request_shares._senders
        with run.journal._connection() as db:
            assert db.execute("SELECT reservation_id, amount FROM runtime_reservations "
                              "WHERE name='requests'").fetchall() == [(billable_operation, 1)]


@pytest.mark.parametrize('change,detail', (
    ('allocation_id', 'different allocation connection'),
    ('boot_id', 'boot_id differs from lease'),
    ('scope_id', 'outside the active run/scope/allocation'),
    ('controller_epoch', 'outside the active run/scope/allocation'),
))
def test_worker_cannot_spoof_original_connection_or_whole_scope(tmp_path, monkeypatch, controls, change, detail):
    original_push = WorkerGraphRunner._push_node
    original_event = WorkerJournalClient._event
    attempts = []

    def spoof(self, kind, operation_id, payload):
        event = original_event(self, kind, operation_id, payload)
        if kind != 'request_share_request':
            return event
        attempts.append(change)
        switched = event.controller_epoch + 1 if change == 'controller_epoch' else 'another-birth'
        return replace(event, payload=payload, **{change: switched})

    with pytest.raises(DataflowError, match=detail), RunContext.start(
            tmp_path / 'run', execution=replace(controls, workers=1, partitions=1),
            limits={'timeout_s': 20, 'cancel_grace_s': 3, 'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        quota_keys = RequestQuotaKeys(run.ref.run_id, controls.request_bindings)

        def attempt(self, occurrence, input_port, record):
            client = self.services.journal
            if client._request_policy_refs and occurrence in client._request_policy_refs:
                client.bind_request_share_receiver(lambda _: None)
                command = _scope_request(client, quota_keys,
                    RequestIdentity('http-policy', None, None, 'service', None), 1)
                client.request_quota_shares(occurrence, command)
            return original_push(self, occurrence, input_port, record)

        monkeypatch.setattr(WorkerGraphRunner, '_push_node', attempt)
        monkeypatch.setattr(WorkerJournalClient, '_event', spoof)
        data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=64 << 10)
    assert attempts == [change]
    assert run.journal.execution_commits('action-1') == []


def test_same_control_connection_still_cannot_authorize_other_occurrence_or_policy(tmp_path, monkeypatch, controls):
    original_push = WorkerGraphRunner._push_node
    observed = []
    with RunContext.start(tmp_path / 'run', execution=replace(controls, workers=1, partitions=1)) as run:
        keys = RequestQuotaKeys(run.ref.run_id, controls.request_bindings)

        def attempt(self, occurrence, input_port, record):
            client = self.services.journal
            if client._request_policy_refs and occurrence in client._request_policy_refs:
                command = _scope_request(client, keys, RequestIdentity('other-policy', None, None, 'service', None), 1)
                wrong = encode_worker_request_share(command, occurrence_id=occurrence, bounds=self.bounds)
                with pytest.raises(DataflowError, match='differs from its sealed occurrence'):
                    client._request('request_share_request', command.operation_id, wrong)
                actual = _scope_request(client, keys, RequestIdentity('http-policy', None, None, 'service', None), 1)
                client.bind_request_share_receiver(lambda _: None)
                grant, = client.request_quota_shares(occurrence, actual)
                assert client.request_quota_shares(occurrence, actual) == (grant,)
                observed.append(grant)
                _return(client, grant, 2, concurrency=1, rate=True)
            return original_push(self, occurrence, input_port, record)

        monkeypatch.setattr(WorkerGraphRunner, '_push_node', attempt)
        assert data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=64 << 10) == [{'id': 0}]
    assert len(observed) == 1


def test_run_configuration_alone_cannot_open_a_worker_request_sender(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    cfg = replace(_configuration(), workers=1, partitions=1)
    original_push = WorkerGraphRunner._push_node
    attempted = []
    with pytest.raises(DataflowError, match='no original assigned work'), RunContext.start(
            tmp_path / 'run', execution=cfg,
            limits={'timeout_s': 20, 'cancel_grace_s': 3, 'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        keys = RequestQuotaKeys(run.ref.run_id, cfg.request_bindings)

        def attempt(self, occurrence, input_port, record):
            if self.e._node_specs[occurrence].kind == 'transform':
                client = self.services.journal
                with pytest.raises(DataflowError, match='no sealed request policy'):
                    client.request_share_sender()
                grant = client._grant()
                sender = worker_request_sender_id(run_id=grant['run_id'], quota_epoch=grant['attempt'],
                    scope_id=grant['scope_id'], allocation_id=grant['allocation_id'], boot_id=grant['boot_id'])
                identity = RequestIdentity('http-policy', None, None, 'service', None)
                demand = {key: limit.rate.starts for key, limit in keys.matching(identity).items()}
                command = RequestShareRequest(sender, grant['attempt'], '1', identity, 1, demand)
                attempted.append(sender)
                client._request('request_share_request', command.operation_id,
                    encode_worker_request_share(command, occurrence_id=occurrence, bounds=self.bounds))
            return original_push(self, occurrence, input_port, record)

        monkeypatch.setattr(WorkerGraphRunner, '_push_node', attempt)
        data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=64 << 10)
    assert len(attempted) == 1
    assert run.journal.source_binding('request-share-sender-origin') is None


_PROCESS_PROBE = r'''
import json, os
from pathlib import Path
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.request_shares import RequestIdentity, RequestShareRequest, RequestShareReturn
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner

before = WorkerGraphRunner._push_node

def probe(runner, occurrence, port, record):
    client = runner.services.journal
    if client._request_policy_refs and occurrence in client._request_policy_refs:
        sender, epoch = client.request_share_sender()
        client.bind_request_share_receiver(lambda _: None)
        quota = identity([client._grant()['run_id'], 'resource', 'target', 'service'])
        request = RequestShareRequest(sender, epoch, '1',
            RequestIdentity('http-policy', None, None, 'service', None), 1, {quota: 1})
        (grant,) = client.request_quota_shares(occurrence, request)
        client.return_quota_shares(RequestShareReturn(sender, epoch, '2', grant.grant_id, 1, True))
        Path(os.environ['DEMIFLOW_REQUEST_SHARE_TEST_RECEIPT']).write_text(json.dumps({
            'pid': os.getpid(), 'allocation': grant.holder[0], 'boot': grant.holder[1], 'id': grant.grant_id,
        }))
    return before(runner, occurrence, port, record)

WorkerGraphRunner._push_node = probe
'''


def test_original_local_process_socket_carries_share_request_and_return(tmp_path, monkeypatch, controls):
    births = _worker_births(monkeypatch)
    probe_dir = tmp_path / 'probe'
    probe_dir.mkdir()
    (probe_dir / 'sitecustomize.py').write_text(_PROCESS_PROBE)
    evidence = tmp_path / 'process-receipt.json'
    root = Path(__file__).resolve().parents[1]
    monkeypatch.setenv('PYTHONPATH', os.pathsep.join((str(probe_dir), str(root))))
    monkeypatch.setenv('DEMIFLOW_REQUEST_SHARE_TEST_RECEIPT', str(evidence))
    with RunContext.start(tmp_path / 'run', execution=replace(controls, workers=1, partitions=1, worker_mode='process'),
            limits={'timeout_s': 25, 'cancel_grace_s': 3, 'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        dataset = data.range(1).map(lambda row: row)
        assert dataset.take_all(max_rows=1, max_bytes=64 << 10) == [{'id': 0}]
        record = json.loads(evidence.read_text())
        assert record['pid'] != os.getpid()
        assert births[(record['allocation'],record['boot'])]['worker_process_id'] == record['pid']
        assert not run.request_shares._senders
