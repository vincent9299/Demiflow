"""Real sender, control mailbox and original fenced cumulative transfer rows."""
import asyncio
from contextlib import contextmanager
from dataclasses import replace
import hashlib
import threading
import time

import pytest

from demiflow.collect import FetchPolicy, HttpSource
from demiflow.collect.raw_transport import Transfer
from demiflow.execution.contracts.dataflow import (
    NativeJournalCommand, WorkerLease, resource_budget_operation_id, resource_budget_scope,
)
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.journal.resource_budget import ResourceBudgetDeclaration
from demiflow.execution.pipeline.run_context import RunAction, RunContext
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.runtime import WorkerJournalClient
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.services.blocking_io import BlockingIOPool
from test_raw_fetch import BODY, origin_server
from test_runtime_v3_native_rpc_replay import IntentionalInterruption, interrupted_run


ACTION = 'action-1'
NODE = 'node-1'
SCHEDULER_SCOPE = 'whole-stage-scheduler'


def command(scope, sequence, step, **fields):
    options = dict(step=step, scope_id=scope, sequence=sequence, **fields)
    return NativeJournalCommand(resource_budget_operation_id(ACTION, NODE, scope, step, sequence),
                                'resource_budget', ACTION, NODE, scope, None, None, None, options)


def open_command(seed, declaration):
    record = identity(seed)
    scope = resource_budget_scope(ACTION, NODE, record, declaration.declaration_digest)
    return command(scope, 1, 'open', record_id=record, declaration_digest=declaration.declaration_digest)


class Transport:
    def __init__(self, store, mailbox):
        self.store, self.mailbox = store, mailbox
        self.lose_one_grant = False
        self.lost_operation = None

    def request(self, event, *, deadline_ms):
        reply = self.mailbox.request(event, deadline_ms=deadline_ms)
        if (self.lose_one_grant and self.lost_operation is None and reply.status == 'ok'
                and event.payload['options'].get('step') == 'extend'):
            self.lost_operation = event.operation_id
            raise DataflowError('UNKNOWN_EFFECT', 'fixture discarded the approved control reply')
        return reply


@contextmanager
def engine(run, policy, *, declaration=None):
    _, bounds = resolve_runtime_policy({}, run.limits, provider='local')
    run.journal.bind_execution_action(run.fence, ACTION, {'kind': 'native-transfer-fixture'})
    action = RunAction(run, ACTION, {'kind': 'native-transfer-fixture'})
    port = DriverArtifactPort(action, bounds=bounds)
    store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='native-store',
                             journal=port, bounds=bounds)
    authority = DriverJournalService(action, store=store, bounds=bounds)
    declaration = declaration or ResourceBudgetDeclaration(identity(policy.declaration()), policy.max_object_bytes,
                                            2 * 1024**2, policy.max_attempts, policy.redirects,
                                            policy.total_timeout_s)
    authority.bind_resource_budget_declarations({NODE: declaration}, scope_id=SCHEDULER_SCOPE, plan_revision=0)
    grant = document({'run_id': run.ref.run_id, 'attempt': run.attempt, 'fence': run.fence,
                      'scope_id': SCHEDULER_SCOPE, 'controller_epoch': run.attempt})
    ref = store.put(iter([grant]), max_bytes=len(grant), media_type='application/json')
    lease = WorkerLease(f'worker-{run.attempt}', f'boot-{run.attempt}', 'stage-1', ('p0',), 'host-1', 'ep-1',
                        ref, int(time.time() * 1000) + bounds.timeout_ms)
    authority.register_worker(lease, (NODE,))
    mailbox = ControlMailbox(bounds=bounds, check_stop=run.check_stop)
    transport = Transport(store, mailbox)
    client = WorkerJournalClient(transport=transport, lease=lease, bounds=bounds)
    stopped = threading.Event()
    observed = []

    def pump():
        while not stopped.is_set():
            for event in mailbox.drain(max_events=8):
                current = decode_wire(encode_wire(event, type_name='WorkerEvent', bounds=bounds),
                                      type_name='WorkerEvent', bounds=bounds)
                observed.append(current.operation_id)
                assert authority.submit(current)
            for completion in authority.poll_replies(max_replies=8):
                reply = decode_wire(encode_wire(completion.reply, type_name='ControlReply', bounds=bounds),
                                    type_name='ControlReply', bounds=bounds)
                mailbox.deliver(reply)
                authority.acknowledge_reply(completion)
            stopped.wait(.001)

    serving = threading.Thread(target=pump, daemon=True)
    serving.start()
    try:
        yield authority, client, lease, transport, declaration, bounds, observed
    finally:
        stopped.set()
        serving.join(timeout=5)
        assert not serving.is_alive()
        mailbox.close()
        authority.close(deadline_ms=1000)
        store.close()


class TransferBudget:
    """Exercise the trusted caller seam with one explicit control retransmit."""
    def __init__(self, client, seed, declaration):
        self.client = client
        self.opening = open_command(seed, declaration)
        self.scope = self.opening.request_key
        self.sequence = 0

    def _ask(self, request):
        try:
            outcome = self.client.native_request(request)
        except DataflowError as exc:
            if 'fixture discarded' not in str(exc):
                raise
            outcome = self.client.native_request(request)
        self.sequence = request.options['sequence']
        return outcome.value

    def open(self):
        return self._ask(self.opening)

    def phase(self, step, **fields):
        return self._ask(command(self.scope, self.sequence + 1, step, **fields))

    def extend(self, attempt, expected_grant, granted, requests):
        return self.phase('extend', attempt=attempt, expected_grant=expected_grant,
                          bytes=granted, requests=requests)['grant_no']

    def finish_attempt(self, attempt, used):
        self.phase('finish', attempt=attempt, used_bytes=used)


class Writer:
    def __init__(self, maximum, stream):
        self.maximum, self.stream = maximum, stream
        self.size, self.digest = 0, hashlib.sha256()

    def write(self, body):
        assert self.size + len(body) <= self.maximum
        self.stream.write(body)
        self.size += len(body)
        self.digest.update(body)


def test_real_redirect_body_and_denied_send_share_the_original_budget(tmp_path):
    policy = FetchPolicy(max_object_bytes=128*1024, max_attempts=2, redirects=2,
                         http=HttpSource(allow_private=True))
    with origin_server() as (url, calls), pytest.raises(IntentionalInterruption):
        with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, engine(run, policy) as setup:
            _, client, _, transport, declaration, _, observed = setup
            transport.lose_one_grant = True
            first = TransferBudget(client, 'successful-row', declaration)
            second = TransferBudget(client, 'blocked-row', declaration)
            assert first.open()['admitted'] and second.open()['admitted']
            attempt = first.phase('start', expected_attempt=1)
            denied = second.phase('start', expected_attempt=1)

            async def fetch():
                io = BlockingIOPool(1, name='resource-budget-test')
                transfer = Transfer(policy, 1, io)
                transfer.open()
                try:
                    with (tmp_path / 'writer').open('w+b') as output:
                        writer = Writer(attempt['storage_bytes'], output)
                        async with asyncio.timeout(attempt['remaining_ms'] / 1000):
                            result = await transfer.attempt(
                                {'uri': url + '/redirect', 'expected_sha256': hashlib.sha256(BODY).hexdigest()},
                                writer, first, attempt['attempt'])
                        output.seek(0)
                        assert output.read() == BODY and result['redirect_hops'] == 1
                        with pytest.raises(DataflowError) as exhausted:
                            await transfer.attempt({'uri': url + '/must-not-send'},
                                                   Writer(denied['storage_bytes'], output), second, denied['attempt'])
                        assert exhausted.value.code == 'BUDGET_EXCEEDED'
                finally:
                    await transfer.aclose()
                    await io.aclose()

            asyncio.run(fetch())
            assert transport.lost_operation and observed.count(transport.lost_operation) == 2
            assert calls == {'/redirect': 1, '/signed/opaque-secret?unusual=private-locator': 1}
            assert dict(first.phase('totals')) == {'http_requests': 2, 'attempts': 1}
            with pytest.raises(DataflowError, match='Staging closure is unproven'):
                first.phase('release_storage', attempt=1, stage_id=attempt['stage_id'])
            assert run.journal.budget_consumed('requests') == 2
            assert run.journal.budget_consumed('raw_wire_bytes') == len(BODY)
            assert run.journal.budget_consumed('raw_disk_bytes') == 2 * policy.max_object_bytes
            with run.journal._connection() as db:
                assert db.execute('SELECT count(*) FROM runtime_actions').fetchone() == (1,)
                assert db.execute("SELECT name FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone() is None
                assert all('http://' not in row[0] for row in db.execute('SELECT declaration FROM runtime_raw_scopes'))
            raise IntentionalInterruption


def test_control_closure_replay_and_sender_birth_cannot_be_replaced(tmp_path):
    policy = FetchPolicy(max_object_bytes=128*1024, max_attempts=2, redirects=2)
    with pytest.raises(IntentionalInterruption):
        with RunContext.start(tmp_path / 'run') as run, engine(run, policy) as setup:
            authority, client, lease, transport, declaration, bounds, _ = setup
            opening = open_command('unknown-row', declaration)
            raw = encode_wire(opening, type_name='NativeJournalCommand', bounds=bounds)
            assert decode_wire(raw, type_name='NativeJournalCommand', bounds=bounds) == opening
            with pytest.raises(DataflowError, match='step fields'):
                replace(opening, options={**opening.options, 'requests': 2})
            with pytest.raises(DataflowError, match='control identity'):
                replace(opening, operation_id=identity('forged'))
            with pytest.raises(DataflowError, match='closed options'):
                replace(opening, request_ref=lease.grant_ref)
            with pytest.raises(DataflowError, match='request_ref must be an ArtifactRef'):
                replace(opening, operation='lookup')
            from demiflow.execution.contracts.dataflow_codec import decode_native_command
            from demiflow.execution.contracts.dataflow import thaw_json
            fields = {**vars(opening), 'options': thaw_json(opening.options)}
            with pytest.raises(DataflowError, match='command fields'):
                decode_native_command({**fields, 'scope': 'forged'})
            with pytest.raises(DataflowError, match='budget declaration'):
                client.native_request(open_command('unsealed', replace(declaration, declaration_digest=identity('other'))))
            assert client.native_request(opening).value['admitted']
            scope = opening.request_key
            start = command(scope, 2, 'start', expected_attempt=1)
            assert client.native_request(start) == client.native_request(start)
            grant = command(scope, 3, 'extend', attempt=1, expected_grant=0, requests=1, bytes=65536)
            assert client.native_request(grant) == client.native_request(grant)
            with pytest.raises(DataflowError, match='replay changed'):
                client.native_request(replace(grant, options={**grant.options, 'bytes': 0}))
            with pytest.raises(DataflowError, match='no confirmed drain'):
                client.native_request(command(scope, 4, 'start', expected_attempt=2))
            with pytest.raises(DataflowError, match='stale'):
                client.native_request(start)
            replaced = replace(lease, boot_id='different-boot')
            with pytest.raises(DataflowError, match='changed the original physical worker lease'):
                authority.register_worker(replaced, (NODE,))
            replaced = replace(replaced, allocation_id='different-worker')
            authority.register_worker(replaced, (NODE,))
            replacement = WorkerJournalClient(transport=transport, lease=replaced, bounds=bounds)
            assert client.native_request(grant).value['grant_no'] == 1
            with pytest.raises(DataflowError, match='owned by another sender'):
                replacement.native_request(command(scope, 4, 'finish', attempt=1, used_bytes=0))
            assert run.journal.budget_consumed('requests') == 1
            assert run.journal.budget_consumed('raw_wire_bytes') == 65536
            assert run.journal.budget_consumed('raw_disk_bytes') == policy.max_object_bytes
            raise IntentionalInterruption


def test_new_attempt_after_drain_gets_its_own_unproved_staging_window(tmp_path):
    policy = FetchPolicy(max_object_bytes=128*1024, max_attempts=2, redirects=2)
    with pytest.raises(IntentionalInterruption):
        with RunContext.start(tmp_path / 'run') as run, engine(run, policy) as setup:
            _, client, _, _, declaration, _, _ = setup
            budget = TransferBudget(client, 'retry-row', declaration)
            budget.open()
            first = budget.phase('start', expected_attempt=1)
            budget.extend(1, 0, 65536, 1)
            budget.finish_attempt(1, 900)
            with pytest.raises(DataflowError, match='Staging closure is unproven'):
                budget.phase('release_storage', attempt=1, stage_id=first['stage_id'])
            second = budget.phase('start', expected_attempt=2)
            assert first['stage_id'] != second['stage_id']
            with pytest.raises(DataflowError, match='Staging closure is unproven'):
                budget.phase('release_storage', attempt=1, stage_id=first['stage_id'])
            with pytest.raises(DataflowError, match='staging identity differs'):
                budget.phase('release_storage', attempt=1, stage_id=second['stage_id'])
            assert run.journal.budget_consumed('requests') == 1
            assert run.journal.budget_consumed('raw_wire_bytes') == 900
            assert run.journal.budget_consumed('raw_disk_bytes') == 2 * policy.max_object_bytes
            with pytest.raises(DataflowError, match='no current sender'):
                budget.extend(1, 1, 65536, 2)
            raise IntentionalInterruption


def test_original_unknown_grants_survive_run_reopen(tmp_path):
    policy = FetchPolicy(max_object_bytes=128*1024, max_attempts=2, redirects=2)
    with interrupted_run(tmp_path / 'run') as run, engine(run, policy) as setup:
        _, client, _, _, declaration, _, _ = setup
        budget = TransferBudget(client, 'interrupted-sender', declaration)
        budget.open()
        budget.phase('start', expected_attempt=1)
        budget.extend(1, 0, 65536, 1)
        ref = run.ref
    with interrupted_run(ref, resume=True) as run, engine(run, policy) as setup:
        _, client, _, _, declaration, _, _ = setup
        with pytest.raises(DataflowError, match='owned by another sender'):
            client.native_request(open_command('interrupted-sender', declaration))
        assert run.journal.budget_consumed('requests') == 1
        assert run.journal.budget_consumed('raw_wire_bytes') == 65536
        assert run.journal.budget_consumed('raw_disk_bytes') == policy.max_object_bytes
